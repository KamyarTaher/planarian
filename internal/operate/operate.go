// Package operate does what the operator asks: it makes a cluster's first
// shard, splits a shard, rehearses, and clears away what a broken-off split
// left. It keeps nothing itself. What there is to know is in Virtax's labels
// and with the agents, so it can end at any point and be run again.
package operate

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"planarian/internal/agent"
	"planarian/internal/slots"
	"planarian/internal/virtax"
)

// Labels of what belongs to a cluster.
const (
	labelCluster = "planarian.cluster"
	labelShard   = "planarian.shard"
	labelSplit   = "planarian.split"
	labelParent  = "planarian.parent"
	labelTrial   = "planarian.trial"
)

// Operator works on one cluster of shards.
type Operator struct {
	Virtax  *virtax.Client
	Cluster string
	// Say tells what is being done, as it is done.
	Say func(format string, words ...any)
}

func (o *Operator) labels(more ...string) map[string]string {
	labels := map[string]string{labelCluster: o.Cluster}
	for i := 0; i+1 < len(more); i += 2 {
		labels[more[i]] = more[i+1]
	}
	return labels
}

func token(bytes int) string {
	data := make([]byte, bytes)
	_, _ = rand.Read(data)
	return hex.EncodeToString(data)
}

// First is what the first shard is made of.
type First struct {
	Image string
	Size  virtax.Size
	// MaxMemory is what the server may hold, in bytes; none when 0.
	MaxMemory uint64
	Backlog   string
	Threads   int
	Append    bool
	// Tests has the agents take the order to end.
	Tests bool
}

// Up makes the first shard of a cluster. It owns every slot.
func (o *Operator) Up(ctx context.Context, f First) (virtax.Machine, error) {
	if shards, err := o.Virtax.Machines(ctx, o.labels()); err != nil {
		return virtax.Machine{}, err
	} else if len(shards) > 0 {
		return virtax.Machine{}, fmt.Errorf("the cluster %s has %d machines already", o.Cluster, len(shards))
	}
	networks, err := o.Virtax.Networks(ctx, o.labels())
	if err != nil {
		return virtax.Machine{}, err
	}
	network := ""
	if len(networks) > 0 {
		network = networks[0]
	} else if network, err = o.Virtax.Network(ctx, o.Cluster, o.labels()); err != nil {
		return virtax.Machine{}, err
	}
	o.Say("a disk from %s", f.Image)
	disk, err := o.Virtax.ImageDisk(ctx, f.Image, o.Cluster+"-s1", o.labels(labelShard, "s1"))
	if err != nil {
		return virtax.Machine{}, err
	}
	const socket = "/run/valkey.sock"
	command := []string{
		"valkey-server", "--port", "0", "--unixsocket", socket, "--unixsocketperm", "700", "--dir", "/data",
		"--databases", "1", "--save", "", "--appendonly", map[bool]string{true: "yes", false: "no"}[f.Append], "--appendfsync", "everysec",
		"--repl-backlog-size", f.Backlog, "--repl-backlog-ttl", "0", "--repl-diskless-sync-delay", "0",
		"--io-threads", fmt.Sprint(max(f.Threads, 1)), "--lazyfree-lazy-user-del", "yes",
	}
	if f.MaxMemory > 0 {
		command = append(command, "--maxmemory", fmt.Sprint(f.MaxMemory))
	}
	o.Say("a machine with %d processors and %d MiB", f.Size.CPUs, f.Size.Memory>>20)
	id, err := o.Virtax.Create(ctx, virtax.Fresh{
		Name: o.Cluster + "-s1", Disk: disk, Network: network, Labels: o.labels(labelShard, "s1"), Size: f.Size, Command: command,
		Config: agent.Config{Cluster: o.Cluster, Shard: "s1", Secret: token(24), Owns: slots.All(), Server: socket, Tests: f.Tests},
	})
	if err != nil {
		return virtax.Machine{}, err
	}
	if _, err := o.until(ctx, id, func(s agent.Status) bool { return s.Role == agent.OwnerRole }); err != nil {
		return virtax.Machine{}, err
	}
	return o.Virtax.Machine(ctx, id)
}

// status asks a machine's agent how it stands.
func (o *Operator) status(ctx context.Context, id string, reset bool) (agent.Status, error) {
	op := "status"
	if reset {
		op = "status and reset"
	}
	var s agent.Status
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	err := o.Virtax.Ask(ctx, id, op, struct{}{}, &s)
	return s, err
}

// calledOff says why Virtax does not start a machine, when it has given up. A
// worker with too little memory left is told at once, and would be waited for in
// vain.
func (o *Operator) calledOff(ctx context.Context, id string) error {
	if m, err := o.Virtax.Machine(ctx, id); err == nil && m.CalledOff != "" {
		return fmt.Errorf("Virtax does not start the machine %s: %s", id, m.CalledOff)
	}
	return nil
}

// until asks again and again until the agent stands as it should.
func (o *Operator) until(ctx context.Context, id string, ok func(agent.Status) bool) (agent.Status, error) {
	for turn := 1; ; turn++ {
		s, err := o.status(ctx, id, false)
		if err == nil && ok(s) {
			return s, nil
		}
		if err == nil && s.Role == agent.CopyRole && s.Why != "" {
			return s, fmt.Errorf("the machine %s has no part in it: %s", id, s.Why)
		}
		if err != nil && turn%20 == 0 {
			if off := o.calledOff(ctx, id); off != nil {
				return s, off
			}
		}
		select {
		case <-ctx.Done():
			if err == nil {
				err = fmt.Errorf("it is %s", s.Role)
			}
			if m, asked := o.Virtax.Machine(context.WithoutCancel(ctx), id); asked == nil && m.Waiting != "" {
				err = fmt.Errorf("%w; Virtax says it waits for: %s", err, m.Waiting)
			}
			return s, fmt.Errorf("the machine %s is not ready in time: %w", id, err)
		case <-time.After(3 * time.Millisecond):
		}
	}
}

// End ends a shard's agent as a kill would, and gives the process that ended.
func (o *Operator) End(ctx context.Context, name string) (pid int, err error) {
	machines, err := o.Virtax.Machines(ctx, o.labels(labelShard, name))
	if err != nil {
		return 0, err
	}
	if len(machines) != 1 {
		return 0, fmt.Errorf("%d machines are called %s", len(machines), name)
	}
	return pid, o.Virtax.Ask(ctx, machines[0].ID, "end", struct{}{}, &pid)
}

// Shard is a machine with how its agent stands.
type Shard struct {
	Machine virtax.Machine `json:"machine"`
	Status  agent.Status   `json:"status"`
	Error   string         `json:"error,omitempty"`
}

// Name is the shard's.
func (s Shard) Name() string { return s.Machine.Labels[labelShard] }

// Shards are the cluster's machines, by name.
func (o *Operator) Shards(ctx context.Context) ([]Shard, error) {
	machines, err := o.Virtax.Machines(ctx, o.labels())
	if err != nil {
		return nil, err
	}
	out := make([]Shard, len(machines))
	done := make(chan struct{})
	for i, m := range machines {
		go func() {
			out[i].Machine = m
			if s, err := o.status(ctx, m.ID, false); err != nil {
				out[i].Error = err.Error()
			} else {
				out[i].Status = s
			}
			done <- struct{}{}
		}()
	}
	for range machines {
		<-done
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i].Name(), out[j].Name()
		if len(a) != len(b) {
			return len(a) < len(b)
		}
		return a < b
	})
	return out, nil
}

func (o *Operator) shard(ctx context.Context, name string) (Shard, []Shard, error) {
	shards, err := o.Shards(ctx)
	if err != nil {
		return Shard{}, nil, err
	}
	var owners []Shard
	for _, s := range shards {
		if s.Status.Role == agent.OwnerRole {
			owners = append(owners, s)
		}
	}
	if name == "" && len(owners) > 0 {
		// The busiest one, by what its server has done since it is a shard.
		sort.Slice(owners, func(i, j int) bool { return owners[i].Status.CPU > owners[j].Status.CPU })
		return owners[0], shards, nil
	}
	for _, s := range owners {
		if s.Name() == name || s.Machine.ID == name {
			return s, shards, nil
		}
	}
	return Shard{}, shards, fmt.Errorf("the cluster %s has no shard %q that serves", o.Cluster, name)
}

func nextName(shards []Shard) string {
	taken := map[string]bool{}
	for _, s := range shards {
		taken[s.Name()] = true
	}
	for i := 1; ; i++ {
		if name := fmt.Sprintf("s%d", i); !taken[name] {
			return name
		}
	}
}

// Step is one part of a split with the time it took.
type Step struct {
	What   string `json:"what"`
	Micros int64  `json:"micros"`
}

// SplitReport is how a split went, from the operator's side.
type SplitReport struct {
	Split  string       `json:"split"`
	Parent string       `json:"parent"`
	Child  string       `json:"child"`
	Name   string       `json:"name"`
	Memory int64        `json:"memoryBytes"`
	Keys   int64        `json:"keys"`
	Steps  []Step       `json:"steps"`
	Total  int64        `json:"totalMicros"`
	Cut    agent.Report `json:"cut"`
	Start  int64        `json:"startUnixMicros"`
	// On is the worker of the new shard.
	On string `json:"on"`
}

// Split makes two shards of one, which serves meanwhile. The new one is made on
// the worker of the old one, where all of its memory is, or on the one that is
// named, which reads the memory from the pool first.
func (o *Operator) Split(ctx context.Context, name string, moving slots.Set, to string) (report SplitReport, err error) {
	parent, shards, err := o.shard(ctx, name)
	if err != nil {
		return report, err
	}
	if to == "" {
		to = parent.Machine.On
	}
	report = SplitReport{
		Split: "sp" + token(5), Parent: parent.Machine.ID, Name: nextName(shards), Start: time.Now().UnixMicro(), On: to,
		Memory: parent.Status.Memory, Keys: parent.Status.Keys,
	}
	start := time.Now()
	last := start
	step := func(what string) {
		now := time.Now()
		report.Steps = append(report.Steps, Step{what, now.Sub(last).Microseconds()})
		o.Say("%8.3f s  %s", now.Sub(start).Seconds(), what)
		last = now
	}
	labels := o.labels(labelShard, report.Name, labelSplit, report.Split, labelParent, parent.Machine.ID)
	var point, disk string
	// What has no use when it goes wrong. A machine that the slots may have gone
	// to is never among it: the parent says so, or else the machine itself.
	defer func() {
		clear := context.WithoutCancel(ctx)
		if point != "" {
			_ = o.Virtax.RemovePoint(clear, point)
		}
		if err == nil {
			return
		}
		forgot := o.Virtax.Ask(clear, parent.Machine.ID, "forget", agent.ForgetQuestion{Split: report.Split, Machine: report.Child}, nil)
		switch {
		case report.Child == "" && disk != "":
			_ = o.Virtax.RemoveDisk(clear, disk)
		case report.Child != "" && forgot == nil:
			_ = o.Virtax.Remove(clear, report.Child)
		case report.Child != "":
			o.removeUseless(clear, report.Child)
		}
	}()

	var plan agent.Plan
	if err = o.Virtax.Ask(ctx, parent.Machine.ID, "prepare", agent.Plan{ID: report.Split, Shard: report.Name, Moving: moving}, &plan); err != nil {
		return report, err
	}
	step(fmt.Sprintf("%s keeps %d slots and gives %d to %s", parent.Name(), parent.Status.Owns.Len()-plan.Moving.Len(), plan.Moving.Len(), report.Name))
	if point, err = o.Virtax.Capture(ctx, parent.Machine.ID, o.Cluster+"-"+report.Split, labels); err != nil {
		return report, err
	}
	frozen, err := o.Virtax.PointReady(ctx, point)
	if err != nil {
		return report, err
	}
	step("the machine is captured, and its point is in the pool")
	if disk, err = o.Virtax.CopyDisk(ctx, frozen, o.Cluster+"-"+report.Name, labels); err != nil {
		return report, err
	}
	step("the copy has a disk")
	if report.Child, err = o.Virtax.Fork(ctx, point, disk, parent.Machine.Network, to, o.Cluster+"-"+report.Name, labels); err != nil {
		return report, err
	}
	child, err := o.until(ctx, report.Child, func(s agent.Status) bool { return s.Following })
	if err != nil {
		return report, err
	}
	step("the copy runs, and has the writes since the capture")
	if err = o.Virtax.Ask(ctx, parent.Machine.ID, "cut", agent.CutQuestion{Split: report.Split, Child: child.Node}, &report.Cut); err != nil {
		return report, fmt.Errorf("the hand-over is not decided: %w (planarian mend looks after it)", err)
	}
	if !report.Cut.Done {
		return report, errors.New("the shard was not split and goes on whole: " + report.Cut.Why)
	}
	report.Total = time.Since(start).Microseconds()
	step(fmt.Sprintf("the slots are %s's; they were closed for %.2f ms", report.Name, float64(report.Cut.Closed)/1000))
	return report, nil
}

// removeUseless removes a machine that owns nothing and never will: a copy that
// is told so, or one made for a split of which the shard that was to be split
// says that it comes to nothing.
func (o *Operator) removeUseless(ctx context.Context, id string) bool {
	s, err := o.status(ctx, id, false)
	split, parent := s.Joining, s.Parent
	if err != nil {
		m, asked := o.Virtax.Machine(ctx, id)
		if asked != nil || m.CalledOff == "" {
			return false
		}
		if m.Labels[labelTrial] != "" {
			return o.Virtax.Remove(ctx, id) == nil
		}
		split, parent = m.Labels[labelSplit], m.Labels[labelParent]
	} else if s.Role == agent.CopyRole {
		return o.Virtax.Remove(ctx, id) == nil
	} else if s.Role != agent.FollowingRole {
		return false
	}
	if split == "" || parent == "" || o.Virtax.Ask(ctx, parent, "forget", agent.ForgetQuestion{Split: split, Machine: id}, nil) != nil {
		return false
	}
	return o.Virtax.Remove(ctx, id) == nil
}

// Mend clears away what splits and trials that were broken off have left: points,
// machines that own nothing, disks of nobody. A shard that still hands slots
// over to a machine that is no more is only told so with reclaim, as whatever
// that machine had written after it took over is lost then.
func (o *Operator) Mend(ctx context.Context, reclaim bool) error {
	shards, err := o.Shards(ctx)
	if err != nil {
		return err
	}
	for _, s := range shards {
		if s.Status.Handing == "" {
			continue
		}
		_, err := o.Virtax.Machine(ctx, s.Status.Child)
		switch {
		case !virtax.Missing(err):
			o.Say("%s hands slots over to %s and goes on asking it; that is left to them", s.Name(), s.Status.Child)
		case !reclaim:
			return fmt.Errorf("%s hands slots over to %s, a machine that is no more. With -reclaim it takes them back; "+
				"what that machine had written after it took over, if it did, is lost", s.Name(), s.Status.Child)
		default:
			o.Say("%s takes back the slots it was handing to %s", s.Name(), s.Status.Child)
			if err := o.Virtax.Ask(ctx, s.Machine.ID, "reclaim", s.Status.Handing, nil); err != nil {
				return err
			}
		}
	}
	for _, s := range shards {
		if o.removeUseless(ctx, s.Machine.ID) {
			o.Say("the machine %s had no part in the cluster: removed", s.Machine.ID)
		}
	}
	points, err := o.Virtax.Points(ctx, o.labels())
	if err != nil {
		return err
	}
	for _, id := range points {
		o.Say("the point %s: removed", id)
		if err := o.Virtax.RemovePoint(ctx, id); err != nil {
			return err
		}
	}
	return o.removeLooseDisks(ctx)
}

func (o *Operator) removeLooseDisks(ctx context.Context) error {
	disks, err := o.Virtax.Disks(ctx, o.labels())
	if err != nil {
		return err
	}
	machines, err := o.Virtax.Machines(ctx, o.labels())
	if err != nil {
		return err
	}
	used := map[string]bool{}
	for _, m := range machines {
		used[m.Disk] = true
	}
	for _, d := range disks {
		if used[d.Id] || d.Frozen {
			continue
		}
		if err := o.Virtax.RemoveDisk(ctx, d.Id); err != nil && !strings.Contains(err.Error(), "use") {
			return err
		}
	}
	return nil
}

// Down removes the cluster with all it holds.
func (o *Operator) Down(ctx context.Context) error {
	machines, err := o.Virtax.Machines(ctx, o.labels())
	if err != nil {
		return err
	}
	for _, m := range machines {
		o.Say("%s: removed", m.Name)
		if err := o.Virtax.Remove(ctx, m.ID); err != nil {
			return err
		}
	}
	points, err := o.Virtax.Points(ctx, o.labels())
	if err != nil {
		return err
	}
	for _, id := range points {
		if err := o.Virtax.RemovePoint(ctx, id); err != nil {
			return err
		}
	}
	if err := o.removeLooseDisks(ctx); err != nil {
		return err
	}
	networks, err := o.Virtax.Networks(ctx, o.labels())
	if err != nil {
		return err
	}
	for _, id := range networks {
		if err := o.Virtax.RemoveNetwork(ctx, id); err != nil {
			return err
		}
	}
	return nil
}
