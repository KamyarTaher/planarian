// Package judge puts a cluster under clients that write down every request and
// answer, and then says whether the answers can all be true: whether there is
// one order of the requests, fitting the time at which each was made and
// answered, in which every read sees the last write. That is what one server
// that never fails would do, and a cluster that is split must not differ.
package judge

import (
	"fmt"
	"math"
	"sort"
	"strings"
)

// Kind is what a request was.
type Kind uint8

const (
	// Write sets a key to a value nobody else ever writes.
	Write Kind = iota
	// Read gets the value of a key; 0 stands for none.
	Read
	// Add adds one to a counter and gets the sum.
	Add
)

// Op is one request with its answer. The times are nanoseconds on one clock.
type Op struct {
	Key    int32
	Client int32
	Kind   Kind
	Value  int64
	Start  int64
	End    int64
}

// Never is the end of a request that got no answer: it may be done at any time
// later, or never.
const Never = math.MaxInt64

// Fault is an answer that cannot be true.
type Fault struct {
	Key  int32  `json:"key"`
	What string `json:"what"`
}

// checkSoFar is Check for a run that is not over: a sum that is missing may
// belong to an addition whose answer was not written down yet.
func checkSoFar(ops []Op) (faults []Fault) {
	for _, fault := range Check(ops) {
		if !strings.Contains(fault.What, doneTwice) {
			faults = append(faults, fault)
		}
	}
	return faults
}

const doneTwice = "one was done twice"

// Check looks for faults in all that was asked and answered.
func Check(ops []Op) (faults []Fault) {
	registers, counters := map[int32][]Op{}, map[int32][]Op{}
	for _, op := range ops {
		if op.Kind == Add {
			counters[op.Key] = append(counters[op.Key], op)
		} else {
			registers[op.Key] = append(registers[op.Key], op)
		}
	}
	for key, ops := range registers {
		if what := checkRegister(ops); what != "" {
			faults = append(faults, Fault{key, what})
		}
	}
	for key, ops := range counters {
		if what := checkCounter(ops); what != "" {
			faults = append(faults, Fault{key, what})
		}
	}
	sort.Slice(faults, func(i, j int) bool { return faults[i].Key < faults[j].Key })
	return faults
}

// zone is a value's time: from the first moment at which a request about it
// had its answer to the last at which one was made.
type zone struct {
	value       int64
	first, last int64
}

// checkRegister follows Gibbons and Korach, "Testing shared memories" (1997):
// where every value is written once, the requests of one key fit one order if
// and only if no value was read before it was written, no two values were each
// known to be there throughout one and the same instant, and none came and
// went while another was known to be there.
func checkRegister(ops []Op) string {
	type value struct {
		write   *Op
		zone    zone
		read    bool
		earlyAt int64
	}
	values := map[int64]*value{}
	at := func(v int64) *value {
		if values[v] == nil {
			values[v] = &value{zone: zone{v, Never, math.MinInt64}, earlyAt: Never}
		}
		return values[v]
	}
	for i := range ops {
		op := &ops[i]
		if op.Kind == Read && op.End == Never {
			continue
		}
		v := at(op.Value)
		if op.Kind == Write {
			v.write = op
		} else {
			v.read = true
			v.earlyAt = min(v.earlyAt, op.End)
		}
		v.zone.first = min(v.zone.first, op.End)
		v.zone.last = max(v.zone.last, op.Start)
	}
	var forward, backward []zone
	for _, v := range values {
		switch {
		case v.zone.value == 0:
			// The key was empty before anybody came.
			v.zone.first = math.MinInt64
		case v.write == nil:
			return fmt.Sprintf("a read gave %d, which nobody wrote", v.zone.value)
		case v.earlyAt < v.write.Start:
			return fmt.Sprintf("%d was read before it was written", v.zone.value)
		case !v.read && v.write.End == Never:
			// It got no answer and nobody saw it. It need not have happened.
			continue
		}
		if v.zone.first < v.zone.last {
			forward = append(forward, v.zone)
		} else {
			backward = append(backward, zone{v.zone.value, v.zone.last, v.zone.first})
		}
	}
	sort.Slice(forward, func(i, j int) bool { return forward[i].first < forward[j].first })
	for i := 1; i < len(forward); i++ {
		if forward[i].first < forward[i-1].last {
			return fmt.Sprintf("%d and %d were each read after the other: a write was lost or came back", forward[i-1].value, forward[i].value)
		}
	}
	for _, b := range backward {
		// The last forward zone that begins before it.
		i := sort.Search(len(forward), func(i int) bool { return forward[i].first >= b.first }) - 1
		if i >= 0 && forward[i].last > b.last {
			return fmt.Sprintf("%d was written and answered while %d was there throughout: an answered write was lost", b.value, forward[i].value)
		}
	}
	return ""
}

// checkCounter wants every sum given out once, and a later request to get a
// higher one.
func checkCounter(ops []Op) string {
	var answered []Op
	for _, op := range ops {
		if op.End != Never {
			answered = append(answered, op)
		}
	}
	seen := map[int64]bool{}
	highest := int64(0)
	for _, op := range answered {
		if seen[op.Value] {
			return fmt.Sprintf("the sum %d was given twice: an answered addition was lost", op.Value)
		}
		seen[op.Value] = true
		highest = max(highest, op.Value)
	}
	// Every sum below the highest was given to somebody, or belongs to a
	// request without an answer.
	if missing := highest - int64(len(answered)); missing > int64(len(ops)-len(answered)) {
		return fmt.Sprintf("the sum came to %d with %d additions: "+doneTwice, highest, len(ops))
	}
	byEnd := append([]Op(nil), answered...)
	sort.Slice(byEnd, func(i, j int) bool { return byEnd[i].End < byEnd[j].End })
	sort.Slice(answered, func(i, j int) bool { return answered[i].Start < answered[j].Start })
	next, before := 0, int64(0)
	for _, op := range answered {
		for ; next < len(byEnd) && byEnd[next].End < op.Start; next++ {
			before = max(before, byEnd[next].Value)
		}
		if op.Value <= before {
			return fmt.Sprintf("the sum %d came after %d: the counter went back", op.Value, before)
		}
	}
	return ""
}
