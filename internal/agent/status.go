package agent

import (
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"

	"planarian/internal/slots"
)

// Status is how a shard stands.
type Status struct {
	Node    slots.Node   `json:"node"`
	Role    Role         `json:"role"`
	Why     string       `json:"why,omitempty"`
	Owns    slots.Set    `json:"owns"`
	Map     slots.Shared `json:"map"`
	Clients int          `json:"clients"`
	// Requests counts every request since the agent started, Server the ones
	// the server has done, a pipeline's each.
	Requests uint64 `json:"requests"`
	Server   uint64 `json:"server"`
	Keys     int64  `json:"keys"`
	Memory   int64  `json:"memory"`
	Offset   int64  `json:"offset"`
	// Handing is the split in which the slots are on their way to Child. Joining
	// is the one for which this machine follows Parent.
	Handing string `json:"handing,omitempty"`
	Child   string `json:"child,omitempty"`
	Joining string `json:"joining,omitempty"`
	Parent  string `json:"parent,omitempty"`
	// Following: the new half gets every write and is warm: it can take over.
	Following bool `json:"following"`
	// Held is the longest that a request was held back, in microseconds.
	Held    int64   `json:"heldMicros"`
	Purging bool    `json:"purging"`
	Purged  int64   `json:"purged"`
	CPU     float64 `json:"cpuSeconds"`
	// Processors is how many the machine has, as its kernel says now.
	Processors int       `json:"processors"`
	Now        time.Time `json:"now"`
	Timeline   []Mark    `json:"timeline"`
	// Partial and Full count how copies caught up with this shard: from its
	// backlog, or by a copy of everything, which never should happen.
	Partial int64 `json:"partialSyncs"`
	Full    int64 `json:"fullSyncs"`
}

// processors counts those that are online, which can change while it runs.
func processors() int {
	text, err := os.ReadFile("/sys/devices/system/cpu/online")
	if err != nil {
		return runtime.NumCPU()
	}
	n := 0
	for span := range strings.SplitSeq(strings.TrimSpace(string(text)), ",") {
		first, last, isSpan := strings.Cut(span, "-")
		if !isSpan {
			last = first
		}
		a, _ := strconv.Atoi(first)
		b, _ := strconv.Atoi(last)
		n += b - a + 1
	}
	return n
}

// Status tells how the shard stands. With reset, the longest hold is counted
// anew from here.
func (a *Agent) Status(reset bool) Status {
	a.mu.Lock()
	s := Status{
		Node: a.self, Role: a.role, Why: a.why, Owns: a.record.owned(), Map: a.who.Share(),
		Clients: len(a.sessions), Requests: a.requests.Load(), Purging: a.purging.Load(), Purged: a.purged.Load(),
		Processors: processors(), Now: time.Now(), Timeline: append([]Mark(nil), a.timeline...),
	}
	ctl := a.ctl
	switch {
	case a.split != nil && a.split.child:
		s.Joining, s.Parent = a.split.plan.ID, a.split.other.Machine
	case a.split != nil:
		s.Handing, s.Child = a.split.plan.ID, a.split.other.Machine
	}
	s.Following = a.role == FollowingRole && a.split != nil && a.split.ready
	a.mu.Unlock()
	s.Held = a.gate.waited.Load() / 1000
	if reset {
		a.gate.waited.Store(0)
	}
	if ctl == nil {
		return s
	}
	info, err := ctl.Info("everything")
	if err != nil {
		return s
	}
	number := func(name string) int64 { n, _ := strconv.ParseInt(info[name], 10, 64); return n }
	s.Server = uint64(number("total_commands_processed"))
	s.Memory, s.Offset = number("used_memory"), number("master_repl_offset")
	s.Partial, s.Full = number("sync_partial_ok"), number("sync_full")
	user, _ := strconv.ParseFloat(info["used_cpu_user"], 64)
	system, _ := strconv.ParseFloat(info["used_cpu_sys"], 64)
	s.CPU = user + system
	// "db0:keys=12,expires=0,avg_ttl=0"
	if db := info["db0"]; len(db) > 5 {
		for i := 5; i < len(db) && db[i] >= '0' && db[i] <= '9'; i++ {
			s.Keys = s.Keys*10 + int64(db[i]-'0')
		}
	}
	return s
}
